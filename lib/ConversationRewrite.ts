import type { ModelMessage } from "ai";
import {
  CONVERSATION_REWRITE_INSTRUCTIONS,
  CONVERSATION_REWRITE_SYSTEM,
  ConversationRewriteAgent,
} from "./llm/agents/conversation_rewrite_agent.ts";
import {
  TEXT_GENERATION_INSTRUCTIONS,
  TEXT_GENERATION_SYSTEM,
  type TextGenerationAgent,
} from "./llm/agents/text_generation_agent.ts";
import type {
  CompletionSettings,
  LlmRunMetadata,
  LlmRunsByStage,
} from "./llm/types.ts";
import {
  isAuthorizationError,
  isAuthorizationFailure,
  LlmTruncatedOutputError,
} from "./llm/types.ts";
import type {
  LuaRuntimeOptionsInput,
  StageInput,
} from "../structures/TaskSchema.ts";
import { getValueAtPath } from "./ObjectPath.ts";
import { executeLuaStage } from "./LuaStageRuntime.ts";
import { validateStageValue, type ValidationIssue } from "./StageValidator.ts";
import { buildRetryFeedbackAppendix } from "./RetryFeedback.ts";
import {
  compileLlmContext,
  prepareStageExamples,
} from "./llm/context_compiler.ts";
import { isAbortError, throwIfAborted, toAbortError } from "./RunUtils.ts";

export interface ConversationRewriteWarning {
  kind:
    | "missing_conversations_path"
    | "invalid_conversations_value"
    | "invalid_turn_shape"
    | "turn_preprocess_failed"
    | "invalid_turn_preprocess_output"
    | "turn_postprocess_failed"
    | "invalid_turn_postprocess_output"
    | "model_call_failed"
    | "model_output_truncated"
    | "empty_output"
    | "validator_mismatch"
    | `validator_mismatch.${ValidationIssue["kind"]}`;
  message: string;
  turnIndex?: number;
  attempt?: number;
  maxAttempts?: number;
  validatorName?: string;
  fatalAuthorization?: boolean;
}

export interface ConversationRewriteInfo {
  kind: string;
  message: string;
  turnIndex?: number;
  attempt?: number;
  maxAttempts?: number;
}

export interface ConversationRewriteTrace {
  turnIndex: number;
  attempt: number;
  maxAttempts: number;
  promptSnapshot: string;
  rawModelOutput?: string;
  validationIssues?: ValidationIssue[];
  failureKind?: string;
  success: boolean;
}

export interface ConversationRewriteResult {
  record: unknown;
  warnings: ConversationRewriteWarning[];
  infos: ConversationRewriteInfo[];
  traces: ConversationRewriteTrace[];
  llmRuns: LlmRunMetadata[];
}

export interface RewriteConversationRecordInput {
  record: unknown;
  stage: StageInput;
  agentFactory: () => ConversationRewriteAgent;
  textAgentFactory?: () => TextGenerationAgent;
  completionOptions?: CompletionSettings;
  workflowPath?: string;
  pipelineRuntime?: LuaRuntimeOptionsInput;
  initialContext?: unknown;
  outputsByStage?: Record<string, unknown>;
  pipelineInputRecords?: unknown[];
  stageIndex?: number;
  recordIndex?: number;
  streamModelCalls?: boolean;
  onToken?: (token: string) => void;
  llmRunsByStage?: LlmRunsByStage;
  abortSignal?: AbortSignal;
}

function evaluateTurnWhen(
  transform: NonNullable<StageInput["transform"]>,
  turn: unknown,
): boolean {
  if (!transform.turnWhen) return true;

  let target: unknown;
  try {
    target = getValueAtPath(turn, transform.turnWhen.path);
  } catch {
    return false;
  }

  if (transform.turnWhen.equals !== undefined) {
    return target === transform.turnWhen.equals;
  }
  if (transform.turnWhen.notEquals !== undefined) {
    return target !== transform.turnWhen.notEquals;
  }
  if (transform.turnWhen.any !== undefined) {
    return transform.turnWhen.any.some((candidate) => target === candidate);
  }
  if (transform.turnWhen.notAny !== undefined) {
    return !transform.turnWhen.notAny.some((candidate) => target === candidate);
  }

  return true;
}

async function runTurnLuaHook(
  input: {
    hookKind: "preprocess" | "postprocess";
    record: unknown;
    turn: unknown;
    turnIndex: number;
    priorTurns: unknown[];
    stage: StageInput;
    stageIndex: number;
    transform: NonNullable<StageInput["transform"]>;
    textAgentFactory: () => TextGenerationAgent | ConversationRewriteAgent;
    onLlmRun: (metadata: LlmRunMetadata) => void;
    completionOptions?: CompletionSettings;
    workflowPath?: string;
    pipelineRuntime?: LuaRuntimeOptionsInput;
    initialContext?: unknown;
    outputsByStage?: Record<string, unknown>;
    pipelineInputRecords?: unknown[];
    abortSignal?: AbortSignal;
  },
): Promise<
  | {
    ok: true;
    turn: Record<string, unknown>;
    infos: ConversationRewriteInfo[];
  }
  | {
    ok: false;
    warning: ConversationRewriteWarning;
    infos: ConversationRewriteInfo[];
  }
> {
  const luaConfig = input.hookKind === "preprocess"
    ? input.transform.turnPreprocess
    : input.transform.turnPostprocess;
  if (!luaConfig) {
    return { ok: true, turn: input.turn as Record<string, unknown>, infos: [] };
  }
  throwIfAborted(input.abortSignal);

  const hookSuffix = input.hookKind === "preprocess"
    ? "turn_preprocess"
    : "turn_postprocess";
  const hookLabel = input.hookKind === "preprocess"
    ? "turnPreprocess"
    : "turnPostprocess";
  const stageBaseName = input.stage.id?.trim() || input.stage.name?.trim() ||
    "conversation_rewrite";

  const luaStage: StageInput = {
    name: `${stageBaseName}_${hookSuffix}`,
    instructions: input.hookKind === "preprocess"
      ? "Preprocess the current target turn before conversation rewrite."
      : "Postprocess the rewritten target turn before validation and writeback.",
    mode: "lua",
    reasoning: input.stage.reasoning,
    lua: luaConfig,
  };

  let luaCallOffset = 0;
  let lastAuthError: unknown;
  const run = await executeLuaStage({
    stage: luaStage,
    stageIdentifier: luaStage.name ?? `conversation_rewrite_${hookSuffix}`,
    stageIndex: input.stageIndex,
    workflowPath: input.workflowPath ?? ".",
    pipelineRuntime: input.pipelineRuntime,
    abortSignal: input.abortSignal,
    context: {
      initialContext: input.initialContext,
      outputsByStage: input.outputsByStage ?? {},
      stageInput: input.turn,
      stageIdentifier: luaStage.name ?? `conversation_rewrite_${hookSuffix}`,
      stageIndex: input.stageIndex,
      record: input.record,
      turn: input.turn,
      turnIndex: input.turnIndex,
      priorTurns: input.priorTurns,
      transform: input.transform,
      pipelineInputRecords: input.pipelineInputRecords,
      stage: {
        identifier: stageBaseName,
        index: input.stageIndex,
      },
    },
    llmRequest: async (prompt, options, meta) => {
      const compiledContext = await compileLlmContext({
        stage: input.stage,
        agentSystem: TEXT_GENERATION_SYSTEM,
        agentInstructions: TEXT_GENERATION_INSTRUCTIONS,
        input: prompt,
        inputText: prompt,
        exampleOffset: meta?.exampleOffset ?? luaCallOffset++,
        templateContext: {
          initialContext: input.initialContext,
          priorStageOutputs: Object.entries(input.outputsByStage ?? {}).map(
            ([stageIdentifier, output]) => ({ stageIdentifier, output }),
          ),
          pipelineInputRecords: input.pipelineInputRecords,
          stage: {
            identifier: stageBaseName,
            index: input.stageIndex,
          },
        },
      });
      let result;
      try {
        result = await input.textAgentFactory().run({
          prompt: compiledContext.prompt,
          systemPrompt: compiledContext.systemPrompt,
          instructions: compiledContext.instructions,
          messageHistory: compiledContext.messageHistory,
          abortSignal: input.abortSignal,
          coordinates: { turnIndex: input.turnIndex },
          settings: {
            ...input.completionOptions,
            think: input.stage.reasoning ?? input.completionOptions?.think ??
              false,
            ...options,
          },
        });
      } catch (error) {
        if (isAuthorizationError(error)) {
          lastAuthError = error;
        }
        throw error;
      }
      input.onLlmRun(result.metadata);
      return {
        output: result.output,
        commit: () => {},
      };
    },
  });

  const mappedInfos = run.infos.map((info) => ({
    ...info,
    turnIndex: input.turnIndex,
  }));

  if (!run.ok) {
    if (isAbortError(run.cause) || input.abortSignal?.aborted) {
      throw isAbortError(run.cause)
        ? run.cause
        : toAbortError(input.abortSignal!);
    }
    const fatalAuthorization = Boolean(lastAuthError) ||
      isAuthorizationError(run.cause) ||
      isAuthorizationFailure(run.message);
    if (fatalAuthorization) {
      return {
        ok: false,
        warning: {
          kind: "model_call_failed",
          turnIndex: input.turnIndex,
          message: lastAuthError instanceof Error
            ? lastAuthError.message
            : run.message,
          fatalAuthorization: true,
        },
        infos: mappedInfos,
      };
    }
    return {
      ok: false,
      warning: {
        kind: input.hookKind === "preprocess"
          ? "turn_preprocess_failed"
          : "turn_postprocess_failed",
        turnIndex: input.turnIndex,
        message: run.message,
      },
      infos: mappedInfos,
    };
  }
  throwIfAborted(input.abortSignal);

  if (
    !run.output || typeof run.output !== "object" || Array.isArray(run.output)
  ) {
    return {
      ok: false,
      warning: {
        kind: input.hookKind === "preprocess"
          ? "invalid_turn_preprocess_output"
          : "invalid_turn_postprocess_output",
        turnIndex: input.turnIndex,
        message:
          `${hookLabel} must return a JSON object representing the target turn`,
      },
      infos: mappedInfos,
    };
  }

  return {
    ok: true,
    turn: run.output as Record<string, unknown>,
    infos: mappedInfos,
  };
}

function findPreviousTurnWithSameRole(
  turns: unknown[],
  turnIndex: number,
  roleField: string,
  role: string,
): Record<string, unknown> | undefined {
  for (let index = turnIndex - 1; index >= 0; index--) {
    const candidate = turns[index];
    if (
      !candidate || typeof candidate !== "object" || Array.isArray(candidate)
    ) {
      continue;
    }

    const candidateObject = candidate as Record<string, unknown>;
    if (candidateObject[roleField] === role) {
      return candidateObject;
    }
  }

  return undefined;
}

function resolveMaxAttempts(stage: StageInput): number {
  if (!stage.retry?.enabled) return 1;
  return stage.retry.maxAttempts ?? 2;
}

function isRewriteRetryEligible(
  kind: ConversationRewriteWarning["kind"],
): boolean {
  return kind === "model_output_truncated" || kind === "empty_output" ||
    kind === "validator_mismatch" ||
    kind.startsWith("validator_mismatch.");
}

function formatConversationTurn(
  turn: unknown,
  transform?: NonNullable<StageInput["transform"]>,
): string {
  if (
    transform &&
    turn &&
    typeof turn === "object" &&
    !Array.isArray(turn)
  ) {
    const turnRecord = turn as Record<string, unknown>;
    const content = turnRecord[transform.contentField];
    if (typeof content === "string") return content;
  }
  return JSON.stringify(turn, null, 2);
}

const TARGET_TURN_OPEN = "<target_turn>";
const TARGET_TURN_CLOSE = "</target_turn>";

function stripTargetTurnTags(text: string): string {
  return text
    .replaceAll(`\n${TARGET_TURN_OPEN}`, "")
    .replaceAll(`${TARGET_TURN_OPEN}\n`, "")
    .replaceAll(`\n${TARGET_TURN_CLOSE}`, "")
    .replaceAll(`${TARGET_TURN_CLOSE}\n`, "")
    .replaceAll(TARGET_TURN_OPEN, "")
    .replaceAll(TARGET_TURN_CLOSE, "")
    .trim();
}

function mapConversationRoleToChatRole(
  role: string,
): "user" | "assistant" | "system" {
  const normalized = role.trim().toLowerCase();
  if (normalized === "system") return "system";
  if (
    normalized === "assistant" ||
    normalized === "gpt" ||
    normalized === "model" ||
    normalized === "bot"
  ) {
    return "assistant";
  }
  return "user";
}

function buildPriorConversationMessages(
  turns: unknown[],
  transform: NonNullable<StageInput["transform"]>,
): ModelMessage[] {
  const messages: ModelMessage[] = [];
  for (const turn of turns) {
    if (!turn || typeof turn !== "object" || Array.isArray(turn)) continue;
    const turnRecord = turn as Record<string, unknown>;
    const role = turnRecord[transform.roleField];
    const content = turnRecord[transform.contentField];
    if (typeof role !== "string" || typeof content !== "string") continue;
    messages.push({
      role: mapConversationRoleToChatRole(role),
      content,
    });
  }
  return messages;
}

function buildConversationRewriteMessageSnapshot(
  systemPrompt: string | undefined,
  instructions: string | undefined,
  messageHistory: ModelMessage[] | undefined,
  finalPrompt: string,
): string {
  const sections: string[] = [];
  if (systemPrompt?.trim()) {
    sections.push(`System Prompt:\n${systemPrompt.trim()}`);
  }
  if (instructions?.trim()) {
    sections.push(`Instructions:\n${instructions.trim()}`);
  }
  if (messageHistory?.length) {
    sections.push(
      `History Messages:\n${JSON.stringify(messageHistory, null, 2)}`,
    );
  }
  sections.push(`Final User Message:\n${finalPrompt}`);
  return sections.join("\n\n");
}

function buildValidatorMismatchWarning(
  issues: ValidationIssue[],
): Pick<ConversationRewriteWarning, "kind" | "message" | "validatorName"> {
  const primaryIssue = issues[0];
  const kind = primaryIssue
    ? `validator_mismatch.${primaryIssue.kind}` as const
    : "validator_mismatch";
  const prefixedMessages = issues.map((issue) =>
    issue.ruleName?.trim()
      ? `[${issue.ruleName.trim()}] ${issue.message}`
      : issue.message
  );
  return {
    kind,
    message: prefixedMessages.join("; "),
    validatorName: primaryIssue?.ruleName?.trim() || undefined,
  };
}

function normalizeRewriteOutput(rawModelOutput: string): string {
  const trimmed = rawModelOutput.trim();
  const fencedMatch = /^```(?:[a-zA-Z0-9_-]+)?[ \t]*\r?\n([\s\S]*?)\r?\n```$/
    .exec(trimmed);
  if (fencedMatch) {
    const inner = fencedMatch[1] ?? "";
    // Do not strip outer fences when the body contains inner fence lines,
    // which indicates multiple distinct code blocks in the assistant turn.
    if (!/^\s*```/m.test(inner)) {
      return inner.trim();
    }
  }
  return trimmed;
}

async function rewriteTurnOnce(
  input: {
    stage: StageInput;
    stageIndex: number;
    agentFactory: () => ConversationRewriteAgent;
    completionOptions?: CompletionSettings;
    priorTurns: unknown[];
    currentTurn: unknown;
    turnIndex: number;
    transform: NonNullable<StageInput["transform"]>;
    promptFeedbackAppendix?: string;
    attempt: number;
    maxAttempts: number;
    recordIndex?: number;
    streamModelCalls: boolean;
    onToken: (token: string) => void;
    initialContext?: unknown;
    outputsByStage?: Record<string, unknown>;
    pipelineInputRecords?: unknown[];
    llmRunsByStage?: LlmRunsByStage;
    abortSignal?: AbortSignal;
  },
): Promise<
  | {
    ok: true;
    rewrittenContent: string;
    trace: ConversationRewriteTrace;
    metadata: LlmRunMetadata;
  }
  | {
    ok: false;
    retryable: boolean;
    warning: ConversationRewriteWarning;
    trace: ConversationRewriteTrace;
    metadata?: LlmRunMetadata;
  }
> {
  const agent = input.agentFactory();
  const includedCurrentTurn =
    input.transform.includeOriginalTargetTurn === false
      ? undefined
      : input.currentTurn;
  const compiledContext = await compileLlmContext({
    stage: input.stage,
    agentSystem: CONVERSATION_REWRITE_SYSTEM,
    agentInstructions: CONVERSATION_REWRITE_INSTRUCTIONS,
    input: includedCurrentTurn,
    inputText: includedCurrentTurn === undefined
      ? ""
      : formatConversationTurn(includedCurrentTurn, input.transform),
    targetTurn: true,
    exampleOffset: input.turnIndex,
    hint: input.promptFeedbackAppendix,
    sourceHistory: buildPriorConversationMessages(
      input.priorTurns,
      input.transform,
    ),
    priorTurns: input.transform.priorTurns,
    currentTurn: includedCurrentTurn,
    templateContext: {
      initialContext: input.initialContext,
      priorStageOutputs: Object.entries(input.outputsByStage ?? {}).map((
        [stageIdentifier, output],
      ) => ({ stageIdentifier, output })),
      pipelineInputRecords: input.pipelineInputRecords,
      llmRunsByStage: input.llmRunsByStage,
      stage: {
        identifier: input.stage.id?.trim() || input.stage.name?.trim() ||
          "conversation_rewrite",
        index: input.stageIndex,
      },
    },
  });
  const promptSnapshot = buildConversationRewriteMessageSnapshot(
    compiledContext.systemPrompt,
    compiledContext.instructions,
    compiledContext.messageHistory,
    compiledContext.prompt,
  );

  let rawModelOutput = "";
  let metadata: LlmRunMetadata | undefined;
  try {
    const agentInput = {
      prompt: compiledContext.prompt,
      systemPrompt: compiledContext.systemPrompt,
      instructions: compiledContext.instructions,
      messageHistory: compiledContext.messageHistory,
      abortSignal: input.abortSignal,
      settings: {
        ...input.completionOptions,
        think: input.stage.reasoning ?? input.completionOptions?.think ?? false,
      },
      coordinates: {
        attempt: input.attempt,
        recordIndex: input.recordIndex,
        turnIndex: input.turnIndex,
      },
    };
    const result = input.streamModelCalls
      ? await agent.stream(agentInput, input.onToken)
      : await agent.run(agentInput);
    rawModelOutput = result.output;
    metadata = result.metadata;
  } catch (error) {
    if (isAbortError(error)) {
      throw error;
    }
    throwIfAborted(input.abortSignal);
    const truncated = error instanceof LlmTruncatedOutputError;
    if (truncated) metadata = error.metadata;
    const fatalAuthorization = !truncated && isAuthorizationError(error);
    return {
      ok: false,
      retryable: truncated,
      warning: {
        kind: truncated ? "model_output_truncated" : "model_call_failed",
        turnIndex: input.turnIndex,
        attempt: input.attempt,
        maxAttempts: input.maxAttempts,
        message: error instanceof Error ? error.message : "Model call failed",
        ...(fatalAuthorization ? { fatalAuthorization: true } : {}),
      },
      trace: {
        turnIndex: input.turnIndex,
        attempt: input.attempt,
        maxAttempts: input.maxAttempts,
        promptSnapshot,
        rawModelOutput: truncated ? error.rawOutput : undefined,
        failureKind: truncated ? "model_output_truncated" : "model_call_failed",
        success: false,
      },
      metadata,
    };
  }

  const rewrittenContent = stripTargetTurnTags(
    normalizeRewriteOutput(rawModelOutput),
  );
  if (rewrittenContent.length === 0) {
    return {
      ok: false,
      retryable: true,
      warning: {
        kind: "empty_output",
        turnIndex: input.turnIndex,
        attempt: input.attempt,
        maxAttempts: input.maxAttempts,
        message: `Turn ${input.turnIndex} rewrite output was empty`,
      },
      trace: {
        turnIndex: input.turnIndex,
        attempt: input.attempt,
        maxAttempts: input.maxAttempts,
        promptSnapshot,
        rawModelOutput,
        failureKind: "empty_output",
        success: false,
      },
      metadata,
    };
  }

  return {
    ok: true,
    rewrittenContent,
    metadata: metadata as LlmRunMetadata,
    trace: {
      turnIndex: input.turnIndex,
      attempt: input.attempt,
      maxAttempts: input.maxAttempts,
      promptSnapshot,
      rawModelOutput,
      success: true,
    },
  };
}

export async function rewriteConversationRecord(
  input: RewriteConversationRecordInput,
): Promise<ConversationRewriteResult> {
  const stage = prepareStageExamples(input.stage);
  const stageIndex = input.stageIndex ?? 0;
  const transformedRecord = structuredClone(input.record);
  const warnings: ConversationRewriteWarning[] = [];
  const infos: ConversationRewriteInfo[] = [];
  const traces: ConversationRewriteTrace[] = [];
  const llmRuns: LlmRunMetadata[] = [];
  const transform = stage.transform;
  const maxAttempts = resolveMaxAttempts(stage);
  const resolvedTextAgentFactory = input.textAgentFactory ?? input.agentFactory;
  const streamModelCalls = input.streamModelCalls ?? false;
  const onToken = input.onToken ?? (() => {});

  if (!transform || transform.kind !== "conversation_rewrite") {
    throw new Error("conversation_rewrite transform config is required");
  }

  let conversationsValue: unknown;
  try {
    conversationsValue = getValueAtPath(
      transformedRecord,
      transform.conversationsPath,
    );
  } catch (error) {
    warnings.push({
      kind: "missing_conversations_path",
      message: error instanceof Error ? error.message : String(error),
    });
    return { record: transformedRecord, warnings, infos, traces, llmRuns };
  }

  if (!Array.isArray(conversationsValue)) {
    warnings.push({
      kind: "invalid_conversations_value",
      message:
        `Path '${transform.conversationsPath}' must resolve to an array of turns`,
    });
    return { record: transformedRecord, warnings, infos, traces, llmRuns };
  }

  const turns = conversationsValue as unknown[];
  for (let turnIndex = 0; turnIndex < turns.length; turnIndex++) {
    throwIfAborted(input.abortSignal);

    const currentTurn = turns[turnIndex];
    if (
      !currentTurn ||
      typeof currentTurn !== "object" ||
      Array.isArray(currentTurn)
    ) {
      warnings.push({
        kind: "invalid_turn_shape",
        turnIndex,
        message: `Turn ${turnIndex} is not an object`,
      });
      continue;
    }

    const currentTurnObject = currentTurn as Record<string, unknown>;
    const role = currentTurnObject[transform.roleField];
    const originalContent = currentTurnObject[transform.contentField];

    if (typeof role !== "string") {
      warnings.push({
        kind: "invalid_turn_shape",
        turnIndex,
        message:
          `Turn ${turnIndex} is missing string role field '${transform.roleField}'`,
      });
      continue;
    }

    if (!transform.targetRoles.includes(role)) {
      continue;
    }

    if (typeof originalContent !== "string") {
      warnings.push({
        kind: "invalid_turn_shape",
        turnIndex,
        message:
          `Turn ${turnIndex} is missing string content field '${transform.contentField}'`,
      });
      continue;
    }

    const preprocessedTurn = await runTurnLuaHook({
      hookKind: "preprocess",
      record: transformedRecord,
      turn: currentTurnObject,
      turnIndex,
      priorTurns: turns.slice(0, turnIndex),
      stage,
      stageIndex,
      transform,
      textAgentFactory: resolvedTextAgentFactory,
      onLlmRun: (metadata) =>
        llmRuns.push({
          ...metadata,
          recordIndex: input.recordIndex,
          turnIndex,
        }),
      completionOptions: input.completionOptions,
      workflowPath: input.workflowPath,
      pipelineRuntime: input.pipelineRuntime,
      initialContext: input.initialContext,
      outputsByStage: input.outputsByStage,
      pipelineInputRecords: input.pipelineInputRecords,
      abortSignal: input.abortSignal,
    });
    infos.push(...preprocessedTurn.infos);
    if (!preprocessedTurn.ok) {
      warnings.push(preprocessedTurn.warning);
      if (preprocessedTurn.warning.fatalAuthorization) {
        break;
      }
      continue;
    }

    const candidateTurn = preprocessedTurn.turn;
    const targetRole = candidateTurn[transform.roleField];
    const targetContent = candidateTurn[transform.contentField];
    if (typeof targetRole !== "string") {
      warnings.push({
        kind: "invalid_turn_shape",
        turnIndex,
        message:
          `Turn ${turnIndex} is missing string role field '${transform.roleField}' after turnPreprocess`,
      });
      continue;
    }

    if (typeof targetContent !== "string") {
      warnings.push({
        kind: "invalid_turn_shape",
        turnIndex,
        message:
          `Turn ${turnIndex} is missing string content field '${transform.contentField}' after turnPreprocess`,
      });
      continue;
    }

    // Commit preprocessed turn only after validating its shape.
    turns[turnIndex] = candidateTurn;
    const currentTargetTurn = candidateTurn;

    if (!transform.targetRoles.includes(targetRole)) {
      continue;
    }

    if (!evaluateTurnWhen(transform, currentTargetTurn)) {
      continue;
    }

    let feedbackAppendix: string | undefined;
    let finalWarning: ConversationRewriteWarning | undefined;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      throwIfAborted(input.abortSignal);
      const attemptResult = await rewriteTurnOnce({
        stage,
        stageIndex,
        agentFactory: input.agentFactory,
        completionOptions: input.completionOptions,
        priorTurns: turns.slice(0, turnIndex),
        currentTurn: currentTargetTurn,
        turnIndex,
        transform,
        promptFeedbackAppendix: feedbackAppendix,
        attempt,
        maxAttempts,
        recordIndex: input.recordIndex,
        streamModelCalls,
        onToken,
        initialContext: input.initialContext,
        outputsByStage: input.outputsByStage,
        pipelineInputRecords: input.pipelineInputRecords,
        llmRunsByStage: input.llmRunsByStage,
        abortSignal: input.abortSignal,
      });
      if (attemptResult.metadata) llmRuns.push(attemptResult.metadata);
      if (attemptResult.ok) {
        const postprocessInputTurn = {
          ...currentTargetTurn,
          [transform.contentField]: attemptResult.rewrittenContent,
        };
        const postprocessedTurn = await runTurnLuaHook({
          hookKind: "postprocess",
          record: transformedRecord,
          turn: postprocessInputTurn,
          turnIndex,
          priorTurns: turns.slice(0, turnIndex),
          stage,
          stageIndex,
          transform,
          textAgentFactory: resolvedTextAgentFactory,
          onLlmRun: (metadata) =>
            llmRuns.push({
              ...metadata,
              recordIndex: input.recordIndex,
              turnIndex,
            }),
          completionOptions: input.completionOptions,
          workflowPath: input.workflowPath,
          pipelineRuntime: input.pipelineRuntime,
          initialContext: input.initialContext,
          outputsByStage: input.outputsByStage,
          pipelineInputRecords: input.pipelineInputRecords,
          abortSignal: input.abortSignal,
        });
        infos.push(...postprocessedTurn.infos.map((info) => ({
          ...info,
          attempt,
          maxAttempts,
        })));
        if (!postprocessedTurn.ok) {
          traces.push({
            ...attemptResult.trace,
            failureKind: postprocessedTurn.warning.kind,
            success: false,
          });
          finalWarning = {
            ...postprocessedTurn.warning,
            attempt,
            maxAttempts,
          };
          break;
        }

        const validatedTurn = postprocessedTurn.turn;
        const targetRoleAfterPostprocess = validatedTurn[transform.roleField];
        const targetContentAfterPostprocess =
          validatedTurn[transform.contentField];
        if (typeof targetRoleAfterPostprocess !== "string") {
          traces.push({
            ...attemptResult.trace,
            failureKind: "invalid_turn_shape",
            success: false,
          });
          finalWarning = {
            kind: "invalid_turn_shape",
            turnIndex,
            attempt,
            maxAttempts,
            message:
              `Turn ${turnIndex} is missing string role field '${transform.roleField}' after turnPostprocess`,
          };
          break;
        }
        if (typeof targetContentAfterPostprocess !== "string") {
          traces.push({
            ...attemptResult.trace,
            failureKind: "invalid_turn_shape",
            success: false,
          });
          finalWarning = {
            kind: "invalid_turn_shape",
            turnIndex,
            attempt,
            maxAttempts,
            message:
              `Turn ${turnIndex} is missing string content field '${transform.contentField}' after turnPostprocess`,
          };
          break;
        }

        const originalTargetTurn = currentTurnObject;
        const originalTargetContent =
          originalTargetTurn[transform.contentField];
        const validationSubject = Object.hasOwn(validatedTurn, "content")
          ? validatedTurn
          : { ...validatedTurn, content: targetContentAfterPostprocess };
        const validationResult = validateStageValue(
          validationSubject,
          stage.validate,
          {
            skipInapplicablePaths: true,
            refs: {
              original_target_turn: originalTargetTurn,
              original_target_content: typeof originalTargetContent === "string"
                ? originalTargetContent
                : undefined,
              previous_turn: turnIndex > 0 ? turns[turnIndex - 1] : undefined,
              previous_same_role_turn: findPreviousTurnWithSameRole(
                turns,
                turnIndex,
                transform.roleField,
                targetRoleAfterPostprocess,
              ),
            },
          },
        );
        if (!validationResult.success) {
          const validatorWarning = buildValidatorMismatchWarning(
            validationResult.issues,
          );
          if ((stage.validate?.onFailure ?? "fail") === "warn") {
            turns[turnIndex] = validatedTurn;
            traces.push({
              ...attemptResult.trace,
              validationIssues: validationResult.issues,
              success: true,
            });
            finalWarning = {
              kind: validatorWarning.kind,
              turnIndex,
              attempt,
              maxAttempts,
              message: validatorWarning.message,
              validatorName: validatorWarning.validatorName,
            };
            break;
          }

          traces.push({
            ...attemptResult.trace,
            validationIssues: validationResult.issues,
            failureKind: "validator_mismatch",
            success: false,
          });
          finalWarning = {
            kind: validatorWarning.kind,
            turnIndex,
            attempt,
            maxAttempts,
            message: validatorWarning.message,
            validatorName: validatorWarning.validatorName,
          };
        } else {
          turns[turnIndex] = validatedTurn;
          traces.push({
            ...attemptResult.trace,
            success: true,
          });
          finalWarning = undefined;
          break;
        }
      } else {
        traces.push(attemptResult.trace);
      }

      if (attemptResult.ok) {
        if (
          !stage.retry?.enabled ||
          attempt >= maxAttempts ||
          !finalWarning ||
          !isRewriteRetryEligible(finalWarning.kind)
        ) {
          break;
        }

        feedbackAppendix = buildRetryFeedbackAppendix({
          attempt,
          maxAttempts,
          failureKind: "validator_mismatch",
          reason: finalWarning.message,
          validationIssues: traces[traces.length - 1].validationIssues,
          responseFormat: "text",
          previousOutput: attemptResult.trace.rawModelOutput,
        });
        continue;
      }

      finalWarning = attemptResult.warning;
      if (
        !stage.retry?.enabled ||
        attempt >= maxAttempts ||
        !attemptResult.retryable ||
        !isRewriteRetryEligible(attemptResult.warning.kind)
      ) {
        break;
      }

      feedbackAppendix = buildRetryFeedbackAppendix({
        attempt,
        maxAttempts,
        failureKind: attemptResult.warning.kind === "model_output_truncated"
          ? "model_output_truncated"
          : attemptResult.warning.kind === "empty_output"
          ? "empty_output"
          : "validator_mismatch",
        reason: attemptResult.warning.message,
        validationIssues: attemptResult.trace.validationIssues,
        responseFormat: "text",
        previousOutput: attemptResult.trace.rawModelOutput,
      });
    }

    if (finalWarning) {
      warnings.push(finalWarning);
      if (finalWarning.fatalAuthorization) {
        break;
      }
    }
  }

  throwIfAborted(input.abortSignal);

  return {
    record: transformedRecord,
    warnings,
    infos,
    traces,
    llmRuns,
  };
}
