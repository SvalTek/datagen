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
import { LlmTruncatedOutputError } from "./llm/types.ts";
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

async function preprocessTurn(
  input: {
    record: unknown;
    turn: unknown;
    turnIndex: number;
    priorTurns: unknown[];
    stage: StageInput;
    transform: NonNullable<StageInput["transform"]>;
    textAgentFactory: () => TextGenerationAgent | ConversationRewriteAgent;
    onLlmRun: (metadata: LlmRunMetadata) => void;
    completionOptions?: CompletionSettings;
    workflowPath?: string;
    pipelineRuntime?: LuaRuntimeOptionsInput;
    initialContext?: unknown;
    outputsByStage?: Record<string, unknown>;
    pipelineInputRecords?: unknown[];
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
  if (!input.transform.turnPreprocess) {
    return { ok: true, turn: input.turn as Record<string, unknown>, infos: [] };
  }

  const luaStage: StageInput = {
    name: `${
      input.stage.name ?? input.stage.id ?? "conversation_rewrite"
    }_turn_preprocess`,
    instructions:
      "Preprocess the current target turn before conversation rewrite.",
    mode: "lua",
    reasoning: input.stage.reasoning,
    lua: input.transform.turnPreprocess,
  };

  const run = await executeLuaStage({
    stage: luaStage,
    stageIdentifier: luaStage.name ?? "conversation_rewrite_turn_preprocess",
    stageIndex: -1,
    workflowPath: input.workflowPath ?? ".",
    pipelineRuntime: input.pipelineRuntime,
    context: {
      initialContext: input.initialContext,
      outputsByStage: input.outputsByStage ?? {},
      stageInput: input.turn,
      stageIdentifier: luaStage.name ?? "conversation_rewrite_turn_preprocess",
      stageIndex: -1,
      record: input.record,
      turn: input.turn,
      turnIndex: input.turnIndex,
      priorTurns: input.priorTurns,
      transform: input.transform,
      pipelineInputRecords: input.pipelineInputRecords,
      stage: {
        identifier: input.stage.id ?? input.stage.name ??
          "conversation_rewrite_turn_preprocess",
        index: -1,
      },
    },
    llmRequest: async (prompt, options) => {
      const compiledContext = await compileLlmContext({
        stage: input.stage,
        agentSystem: TEXT_GENERATION_SYSTEM,
        agentInstructions: TEXT_GENERATION_INSTRUCTIONS,
        input: prompt,
        inputText: prompt,
        templateContext: {
          initialContext: input.initialContext,
          priorStageOutputs: Object.entries(input.outputsByStage ?? {}).map(
            ([stageIdentifier, output]) => ({ stageIdentifier, output }),
          ),
          pipelineInputRecords: input.pipelineInputRecords,
          stage: {
            identifier: input.stage.id?.trim() || input.stage.name?.trim() ||
              "conversation_rewrite_turn_preprocess",
            index: -1,
          },
        },
      });
      const result = await input.textAgentFactory().run({
        prompt: compiledContext.prompt,
        systemPrompt: compiledContext.systemPrompt,
        instructions: compiledContext.instructions,
        messageHistory: compiledContext.messageHistory,
        coordinates: { turnIndex: input.turnIndex },
        settings: {
          ...input.completionOptions,
          think: input.stage.reasoning ?? input.completionOptions?.think ??
            false,
          ...options,
        },
      });
      input.onLlmRun(result.metadata);
      return {
        output: result.output,
        commit: () => {},
      };
    },
  });

  if (!run.ok) {
    return {
      ok: false,
      warning: {
        kind: "turn_preprocess_failed",
        turnIndex: input.turnIndex,
        message: run.message,
      },
      infos: run.infos.map((info) => ({
        ...info,
        turnIndex: input.turnIndex,
      })),
    };
  }

  if (
    !run.output || typeof run.output !== "object" || Array.isArray(run.output)
  ) {
    return {
      ok: false,
      warning: {
        kind: "invalid_turn_preprocess_output",
        turnIndex: input.turnIndex,
        message:
          "turnPreprocess must return a JSON object representing the target turn",
      },
      infos: run.infos.map((info) => ({
        ...info,
        turnIndex: input.turnIndex,
      })),
    };
  }

  return {
    ok: true,
    turn: run.output as Record<string, unknown>,
    infos: run.infos.map((info) => ({
      ...info,
      turnIndex: input.turnIndex,
    })),
  };
}

async function postprocessTurn(
  input: {
    record: unknown;
    turn: unknown;
    turnIndex: number;
    priorTurns: unknown[];
    stage: StageInput;
    transform: NonNullable<StageInput["transform"]>;
    textAgentFactory: () => TextGenerationAgent | ConversationRewriteAgent;
    onLlmRun: (metadata: LlmRunMetadata) => void;
    completionOptions?: CompletionSettings;
    workflowPath?: string;
    pipelineRuntime?: LuaRuntimeOptionsInput;
    initialContext?: unknown;
    outputsByStage?: Record<string, unknown>;
    pipelineInputRecords?: unknown[];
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
  if (!input.transform.turnPostprocess) {
    return { ok: true, turn: input.turn as Record<string, unknown>, infos: [] };
  }

  const luaStage: StageInput = {
    name: `${
      input.stage.name ?? input.stage.id ?? "conversation_rewrite"
    }_turn_postprocess`,
    instructions:
      "Postprocess the rewritten target turn before validation and writeback.",
    mode: "lua",
    reasoning: input.stage.reasoning,
    lua: input.transform.turnPostprocess,
  };

  const run = await executeLuaStage({
    stage: luaStage,
    stageIdentifier: luaStage.name ?? "conversation_rewrite_turn_postprocess",
    stageIndex: -1,
    workflowPath: input.workflowPath ?? ".",
    pipelineRuntime: input.pipelineRuntime,
    context: {
      initialContext: input.initialContext,
      outputsByStage: input.outputsByStage ?? {},
      stageInput: input.turn,
      stageIdentifier: luaStage.name ?? "conversation_rewrite_turn_postprocess",
      stageIndex: -1,
      record: input.record,
      turn: input.turn,
      turnIndex: input.turnIndex,
      priorTurns: input.priorTurns,
      transform: input.transform,
      pipelineInputRecords: input.pipelineInputRecords,
      stage: {
        identifier: input.stage.id ?? input.stage.name ??
          "conversation_rewrite_turn_postprocess",
        index: -1,
      },
    },
    llmRequest: async (prompt, options) => {
      const compiledContext = await compileLlmContext({
        stage: input.stage,
        agentSystem: TEXT_GENERATION_SYSTEM,
        agentInstructions: TEXT_GENERATION_INSTRUCTIONS,
        input: prompt,
        inputText: prompt,
        templateContext: {
          initialContext: input.initialContext,
          priorStageOutputs: Object.entries(input.outputsByStage ?? {}).map(
            ([stageIdentifier, output]) => ({ stageIdentifier, output }),
          ),
          pipelineInputRecords: input.pipelineInputRecords,
          stage: {
            identifier: input.stage.id?.trim() || input.stage.name?.trim() ||
              "conversation_rewrite_turn_postprocess",
            index: -1,
          },
        },
      });
      const result = await input.textAgentFactory().run({
        prompt: compiledContext.prompt,
        systemPrompt: compiledContext.systemPrompt,
        instructions: compiledContext.instructions,
        messageHistory: compiledContext.messageHistory,
        coordinates: { turnIndex: input.turnIndex },
        settings: {
          ...input.completionOptions,
          think: input.stage.reasoning ?? input.completionOptions?.think ??
            false,
          ...options,
        },
      });
      input.onLlmRun(result.metadata);
      return {
        output: result.output,
        commit: () => {},
      };
    },
  });

  if (!run.ok) {
    return {
      ok: false,
      warning: {
        kind: "turn_postprocess_failed",
        turnIndex: input.turnIndex,
        message: run.message,
      },
      infos: run.infos.map((info) => ({
        ...info,
        turnIndex: input.turnIndex,
      })),
    };
  }

  if (
    !run.output || typeof run.output !== "object" || Array.isArray(run.output)
  ) {
    return {
      ok: false,
      warning: {
        kind: "invalid_turn_postprocess_output",
        turnIndex: input.turnIndex,
        message:
          "turnPostprocess must return a JSON object representing the target turn",
      },
      infos: run.infos.map((info) => ({
        ...info,
        turnIndex: input.turnIndex,
      })),
    };
  }

  return {
    ok: true,
    turn: run.output as Record<string, unknown>,
    infos: run.infos.map((info) => ({
      ...info,
      turnIndex: input.turnIndex,
    })),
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
  // Windowing is applied centrally by compileLlmContext, which bounds whatever
  // history a call actually sends. This only maps dataset turns into roles.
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
  const fencedMatch = /^```(?:[a-zA-Z0-9_-]+)?\s*\r?\n?([\s\S]*?)\r?\n?```$/s
    .exec(trimmed);
  if (fencedMatch) {
    return fencedMatch[1]?.trim() ?? "";
  }
  return trimmed;
}

async function rewriteTurnOnce(
  input: {
    stage: StageInput;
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
        index: -1,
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
    const truncated = error instanceof LlmTruncatedOutputError;
    if (truncated) metadata = error.metadata;
    return {
      ok: false,
      retryable: truncated,
      warning: {
        kind: truncated ? "model_output_truncated" : "model_call_failed",
        turnIndex: input.turnIndex,
        attempt: input.attempt,
        maxAttempts: input.maxAttempts,
        message: error instanceof Error ? error.message : "Model call failed",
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
  record: unknown,
  stage: StageInput,
  agentFactory: () => ConversationRewriteAgent,
  completionOptions?: CompletionSettings,
  workflowPath?: string,
  pipelineRuntime?: LuaRuntimeOptionsInput,
  initialContext?: unknown,
  outputsByStage?: Record<string, unknown>,
  pipelineInputRecords?: unknown[],
  recordIndex?: number,
  streamModelCalls = false,
  onToken: (token: string) => void = () => {},
  llmRunsByStage?: LlmRunsByStage,
  textAgentFactory?: () => TextGenerationAgent,
): Promise<ConversationRewriteResult> {
  stage = prepareStageExamples(stage);
  const transformedRecord = structuredClone(record);
  const warnings: ConversationRewriteWarning[] = [];
  const infos: ConversationRewriteInfo[] = [];
  const traces: ConversationRewriteTrace[] = [];
  const llmRuns: LlmRunMetadata[] = [];
  const transform = stage.transform;
  const maxAttempts = resolveMaxAttempts(stage);
  const resolvedTextAgentFactory = textAgentFactory ?? agentFactory;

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

    const preprocessedTurn = await preprocessTurn({
      record: transformedRecord,
      turn: currentTurnObject,
      turnIndex,
      priorTurns: turns.slice(0, turnIndex),
      stage,
      transform,
      textAgentFactory: resolvedTextAgentFactory,
      onLlmRun: (metadata) =>
        llmRuns.push({ ...metadata, recordIndex, turnIndex }),
      completionOptions,
      workflowPath,
      pipelineRuntime,
      initialContext,
      outputsByStage,
      pipelineInputRecords,
    });
    if (!preprocessedTurn.ok) {
      infos.push(...preprocessedTurn.infos);
      warnings.push(preprocessedTurn.warning);
      continue;
    }
    infos.push(...preprocessedTurn.infos);

    turns[turnIndex] = preprocessedTurn.turn;
    const currentTargetTurn = turns[turnIndex] as Record<string, unknown>;

    const targetRole = currentTargetTurn[transform.roleField];
    const targetContent = currentTargetTurn[transform.contentField];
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

    if (!transform.targetRoles.includes(targetRole)) {
      continue;
    }

    if (!evaluateTurnWhen(transform, currentTargetTurn)) {
      continue;
    }

    let feedbackAppendix: string | undefined;
    let finalWarning: ConversationRewriteWarning | undefined;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      const attemptResult = await rewriteTurnOnce({
        stage,
        agentFactory,
        completionOptions,
        priorTurns: turns.slice(0, turnIndex),
        currentTurn: currentTargetTurn,
        turnIndex,
        transform,
        promptFeedbackAppendix: feedbackAppendix,
        attempt,
        maxAttempts,
        recordIndex,
        streamModelCalls,
        onToken,
        initialContext,
        outputsByStage,
        pipelineInputRecords,
        llmRunsByStage,
      });
      if (attemptResult.metadata) llmRuns.push(attemptResult.metadata);
      if (attemptResult.ok) {
        const postprocessInputTurn = {
          ...currentTargetTurn,
          [transform.contentField]: attemptResult.rewrittenContent,
        };
        const postprocessedTurn = await postprocessTurn({
          record: transformedRecord,
          turn: postprocessInputTurn,
          turnIndex,
          priorTurns: turns.slice(0, turnIndex),
          stage,
          transform,
          textAgentFactory: resolvedTextAgentFactory,
          onLlmRun: (metadata) =>
            llmRuns.push({ ...metadata, recordIndex, turnIndex }),
          completionOptions,
          workflowPath,
          pipelineRuntime,
          initialContext,
          outputsByStage,
          pipelineInputRecords,
        });
        if (!postprocessedTurn.ok) {
          infos.push(...postprocessedTurn.infos.map((info) => ({
            ...info,
            attempt,
            maxAttempts,
          })));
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
        const validationResult = validateStageValue(
          {
            ...validatedTurn,
            content: targetContentAfterPostprocess,
          },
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
                turns.slice(0, turnIndex),
                turns.slice(0, turnIndex).length,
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
          infos.push(
            ...postprocessedTurn.infos.map((info) => ({
              ...info,
              attempt,
              maxAttempts,
            })),
          );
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
          failureKind: finalWarning.kind === "empty_output"
            ? "empty_output"
            : "validator_mismatch",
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
    }
  }

  return {
    record: transformedRecord,
    warnings,
    infos,
    traces,
    llmRuns,
  };
}
