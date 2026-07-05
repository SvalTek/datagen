import { ChatSession, type CompletionSettings } from "./ChatSession.ts";
import type {
  LuaRuntimeOptionsInput,
  StageInput,
} from "../structures/TaskSchema.ts";
import { getValueAtPath } from "./ObjectPath.ts";
import { executeLuaStage } from "./LuaStageRuntime.ts";
import { validateStageValue, type ValidationIssue } from "./StageValidator.ts";
import { buildRetryFeedbackAppendix } from "./RetryFeedback.ts";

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
    sessionFactory: () => ChatSession;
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
      const session = input.sessionFactory();
      return await session.send(prompt, {
        ...input.completionOptions,
        think: input.stage.reasoning ?? input.completionOptions?.think ?? false,
        ...options,
      });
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
    sessionFactory: () => ChatSession;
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
      const session = input.sessionFactory();
      return await session.send(prompt, {
        ...input.completionOptions,
        think: input.stage.reasoning ?? input.completionOptions?.think ?? false,
        ...options,
      });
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
  return kind === "empty_output" || kind === "validator_mismatch" ||
    kind.startsWith("validator_mismatch.");
}

function toBulletList(values: string[]): string {
  return values.map((value) => `- ${value}`).join("\n");
}

function formatExampleValue(value: unknown): string {
  if (typeof value === "string") {
    return value;
  }
  return JSON.stringify(value, null, 2);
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
    const role = turnRecord[transform.roleField];
    const content = turnRecord[transform.contentField];
    if (typeof role === "string" && typeof content === "string") {
      return `[${role}]: ${content}`;
    }
  }
  return JSON.stringify(turn, null, 2);
}

function formatConversationTurns(
  turns: unknown[],
  transform?: NonNullable<StageInput["transform"]>,
): string {
  if (turns.length === 0) return "(none)";
  return turns.map((turn, index) =>
    `Turn ${index + 1}:\n${formatConversationTurn(turn, transform)}`
  ).join("\n\n");
}

function mapConversationRoleToChatRole(
  role: string,
  transform: NonNullable<StageInput["transform"]>,
): "user" | "assistant" | "system" {
  const normalized = role.trim().toLowerCase();
  if (normalized === "system") return "system";
  if (
    normalized === "assistant" ||
    normalized === "gpt" ||
    normalized === "model" ||
    normalized === "bot" ||
    transform.targetRoles.includes(role)
  ) {
    return "assistant";
  }
  return "user";
}

function addPriorConversationTurnsToSession(
  session: ChatSession,
  turns: unknown[],
  transform: NonNullable<StageInput["transform"]>,
) {
  for (const turn of turns) {
    if (!turn || typeof turn !== "object" || Array.isArray(turn)) continue;
    const turnRecord = turn as Record<string, unknown>;
    const role = turnRecord[transform.roleField];
    const content = turnRecord[transform.contentField];
    if (typeof role !== "string" || typeof content !== "string") continue;
    session.add(mapConversationRoleToChatRole(role, transform), content);
  }
}

function buildExamplesText(examples: NonNullable<StageInput["examples"]>) {
  return examples.map((example, index) => {
    const input = formatExampleValue(example.input);
    const output = formatExampleValue(example.output);
    return [`Example ${index + 1}:`, `Input:\n${input}`, `Output:\n${output}`]
      .join("\n");
  }).join("\n\n");
}

function buildConversationRewriteSystemMessage(stage: StageInput): string {
  const sections: string[] = [];

  if (stage.system?.trim()) {
    sections.push(stage.system.trim());
  }

  if (stage.rules?.include?.length) {
    sections.push(`Rules (include):\n${toBulletList(stage.rules.include)}`);
  }

  if (stage.rules?.exclude?.length) {
    sections.push(`Rules (exclude):\n${toBulletList(stage.rules.exclude)}`);
  }

  if (stage.examples?.length) {
    sections.push(`Examples:\n${buildExamplesText(stage.examples)}`);
  }

  sections.push(
    [
      "Rewrite Output Rules:",
      "- The prior conversation is provided as chat messages before the final rewrite instruction.",
      "- Rewrite only the target turn provided in the final rewrite instruction.",
      "- Return only the full rewritten target turn text.",
      "- Do not wrap the response in markdown or code fences.",
      "- Do not include any text before or after the rewritten turn.",
      "- Preserve the target turn content while applying the requested rewrite.",
    ].join("\n"),
  );

  return sections.join("\n\n");
}

function buildConversationRewriteInstructionPrompt(
  stage: StageInput,
  currentTargetTurn: unknown | undefined,
  transform: NonNullable<StageInput["transform"]>,
  promptFeedbackAppendix?: string,
): string {
  const sections: string[] = [];

  if (stage.history?.trim()) {
    sections.push(`History:\n${stage.history.trim()}`);
  }

  if (promptFeedbackAppendix?.trim()) {
    sections.push(promptFeedbackAppendix.trim());
  }

  sections.push(`Rewrite Task:\n${stage.instructions.trim()}`);

  if (currentTargetTurn !== undefined) {
    sections.push(
      `Current Target Turn:\n${
        formatConversationTurn(currentTargetTurn, transform)
      }`,
    );
  }

  return sections.join("\n\n");
}

function buildConversationRewriteMessageSnapshot(
  systemMessage: string | undefined,
  priorTurns: unknown[],
  finalPrompt: string,
  transform: NonNullable<StageInput["transform"]>,
): string {
  const sections: string[] = [];
  if (systemMessage?.trim()) {
    sections.push(`System Message:\n${systemMessage.trim()}`);
  }
  sections.push(
    `Prior Conversation Chat Messages:\n${
      formatConversationTurns(priorTurns, transform)
    }`,
  );
  sections.push(`Final Rewrite Instruction Message:\n${finalPrompt}`);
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

export function buildConversationRewritePrompt(
  stage: StageInput,
  priorTurns: unknown[],
  currentTargetTurn?: unknown,
  promptFeedbackAppendix?: string,
): string {
  const sections: string[] = [];
  const transform = stage.transform?.kind === "conversation_rewrite"
    ? stage.transform
    : undefined;

  sections.push(
    `Prior Conversation Turns:\n${
      formatConversationTurns(priorTurns, transform)
    }`,
  );

  if (stage.rules?.include?.length) {
    sections.push(`Rules (include):\n${toBulletList(stage.rules.include)}`);
  }

  if (stage.rules?.exclude?.length) {
    sections.push(`Rules (exclude):\n${toBulletList(stage.rules.exclude)}`);
  }

  if (stage.history?.trim()) {
    sections.push(`History:\n${stage.history.trim()}`);
  }

  if (stage.examples?.length) {
    sections.push(`Examples:\n${buildExamplesText(stage.examples)}`);
  }

  sections.push(`Rewrite Task:\n${stage.instructions.trim()}`);

  if (promptFeedbackAppendix?.trim()) {
    sections.push(promptFeedbackAppendix.trim());
  }

  sections.push(
    [
      "Rewrite Output Rules:",
      "- Return only the full rewritten target turn text.",
      "- Do not wrap the response in markdown or code fences.",
      "- Do not include any text before or after the rewritten turn.",
      "- Preserve the target turn content while applying the requested rewrite.",
    ].join("\n"),
  );

  if (currentTargetTurn !== undefined) {
    sections.push(
      `Current Target Turn:\n${
        formatConversationTurn(currentTargetTurn, transform)
      }`,
    );
  }

  return sections.join("\n\n");
}

async function rewriteTurnOnce(
  input: {
    stage: StageInput;
    sessionFactory: () => ChatSession;
    completionOptions?: CompletionSettings;
    priorTurns: unknown[];
    currentTurn: unknown;
    turnIndex: number;
    transform: NonNullable<StageInput["transform"]>;
    promptFeedbackAppendix?: string;
    attempt: number;
    maxAttempts: number;
  },
): Promise<
  | {
    ok: true;
    rewrittenContent: string;
    trace: ConversationRewriteTrace;
  }
  | {
    ok: false;
    retryable: boolean;
    warning: ConversationRewriteWarning;
    trace: ConversationRewriteTrace;
  }
> {
  const session = input.sessionFactory();
  session.setSystemMessage(buildConversationRewriteSystemMessage(input.stage));
  addPriorConversationTurnsToSession(
    session,
    input.priorTurns,
    input.transform,
  );
  const prompt = buildConversationRewriteInstructionPrompt(
    input.stage,
    input.transform.includeOriginalTargetTurn === false
      ? undefined
      : input.currentTurn,
    input.transform,
    input.promptFeedbackAppendix,
  );
  const promptSnapshot = buildConversationRewriteMessageSnapshot(
    input.stage.system,
    input.priorTurns,
    prompt,
    input.transform,
  );

  let rawModelOutput = "";
  try {
    rawModelOutput = await session.send(prompt, {
      ...input.completionOptions,
      think: input.stage.reasoning ?? input.completionOptions?.think ?? false,
    });
  } catch (error) {
    return {
      ok: false,
      retryable: false,
      warning: {
        kind: "model_call_failed",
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
        failureKind: "model_call_failed",
        success: false,
      },
    };
  }

  const rewrittenContent = normalizeRewriteOutput(rawModelOutput);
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
    };
  }

  return {
    ok: true,
    rewrittenContent,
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
  sessionFactory: () => ChatSession,
  completionOptions?: CompletionSettings,
  workflowPath?: string,
  pipelineRuntime?: LuaRuntimeOptionsInput,
  initialContext?: unknown,
  outputsByStage?: Record<string, unknown>,
  pipelineInputRecords?: unknown[],
): Promise<ConversationRewriteResult> {
  const transformedRecord = structuredClone(record);
  const warnings: ConversationRewriteWarning[] = [];
  const infos: ConversationRewriteInfo[] = [];
  const traces: ConversationRewriteTrace[] = [];
  const transform = stage.transform;
  const maxAttempts = resolveMaxAttempts(stage);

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
    return { record: transformedRecord, warnings, infos, traces };
  }

  if (!Array.isArray(conversationsValue)) {
    warnings.push({
      kind: "invalid_conversations_value",
      message:
        `Path '${transform.conversationsPath}' must resolve to an array of turns`,
    });
    return { record: transformedRecord, warnings, infos, traces };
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
      sessionFactory,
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
        sessionFactory,
        completionOptions,
        priorTurns: turns.slice(0, turnIndex),
        currentTurn: currentTargetTurn,
        turnIndex,
        transform,
        promptFeedbackAppendix: feedbackAppendix,
        attempt,
        maxAttempts,
      });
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
          sessionFactory,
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
        failureKind: attemptResult.warning.kind === "empty_output"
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
  };
}
