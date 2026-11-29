import { APICallError, type ModelMessage } from "ai";
import type { OutputMode } from "@vibesjs/sdk";
import type { ZodType } from "zod";
import type {
  PipelineProvider,
  PipelineReasoningMode,
} from "../../structures/TaskSchema.ts";

export interface CompletionSettings {
  max_tokens?: number;
  temperature?: number;
  num_ctx?: number;
  top_p?: number;
  top_k?: number;
  min_p?: number;
  think?: boolean;
  reasoning_mode?: PipelineReasoningMode;
  reasoning_effort?: string;
  stop?: string[];
  presencePenalty?: number;
  frequencyPenalty?: number;
  seed?: number;
}

export interface LlmModelConfig {
  provider: PipelineProvider;
  model: string;
  endpoint: string;
  apiKey?: string;
  httpReferer?: string;
  xTitle?: string;
}

export interface LlmUsage {
  inputTokens: number;
  outputTokens: number;
  totalTokens: number;
  requests: number;
}

export interface LlmCallCoordinates {
  stageIdentifier?: string;
  stageIndex?: number;
  attempt?: number;
  itemIndex?: number;
  recordIndex?: number;
  turnIndex?: number;
}

export interface LlmRunMetadata extends LlmCallCoordinates {
  callId: string;
  finishReason?: string;
  rawFinishReason?: string;
  /**
   * Vibes' own run identifier. Only available on non-streamed runs: the
   * SDK's `StreamResult` exposes no run identity, so streamed calls omit it.
   */
  vibesRunId?: string;
  usage: LlmUsage;
  /**
   * Result-validator retries performed by Vibes. Always 0 in practice, since
   * Datagen constructs every Agent with `maxRetries: 0` and owns the retry
   * loop itself. Omitted on streamed runs for the same reason as `vibesRunId`.
   */
  validationRetryCount?: number;
  /**
   * Per-tool-call metadata. Omitted on streamed runs, where the SDK surfaces
   * no tool metadata. Prefer treating an absent value as "no tools ran".
   */
  toolMetadata?: Record<string, Record<string, unknown>>;
  agent: string;
  provider: PipelineProvider;
  endpoint: string;
  model: string;
  streamed: boolean;
}

export interface LlmRunResult<T> {
  output: T;
  metadata: LlmRunMetadata;
}

export interface LlmStageRuns {
  runs: LlmRunMetadata[];
  totals: LlmUsage;
  last?: LlmRunMetadata;
}

export type LlmRunsByStage = Record<string, LlmStageRuns>;

export interface LlmRequestBase {
  agent: string;
  model: LlmModelConfig;
  prompt: string;
  systemPrompt?: string;
  instructions?: string;
  messageHistory?: ModelMessage[];
  historyTokenBudget?: number;
  settings?: CompletionSettings;
  coordinates?: LlmCallCoordinates;
  abortSignal?: AbortSignal;
  timeoutMs?: number;
}

export type LlmTextRequest = LlmRequestBase;

export interface LlmStructuredRequest<T> extends LlmRequestBase {
  schema: ZodType<T>;
  outputMode?: OutputMode;
}

export interface LlmExecutionHooks {
  onThoughts?: (thoughts: string) => void;
  onMetadataWarning?: (message: string) => void;
}

export interface LlmExecutor {
  runText(request: LlmTextRequest): Promise<LlmRunResult<string>>;
  runStructured<T>(
    request: LlmStructuredRequest<T>,
  ): Promise<LlmRunResult<T>>;
  streamText(
    request: LlmTextRequest,
    onToken: (token: string) => void,
  ): Promise<LlmRunResult<string>>;
}

export class LlmStructuredOutputError extends Error {
  readonly rawOutput?: string;
  readonly metadata?: LlmRunMetadata;

  constructor(
    message: string,
    options: {
      cause?: unknown;
      rawOutput?: string;
      metadata?: LlmRunMetadata;
    } = {},
  ) {
    super(message, options.cause !== undefined ? { cause: options.cause } : {});
    this.name = "LlmStructuredOutputError";
    this.rawOutput = options.rawOutput;
    this.metadata = options.metadata;
  }
}

/** A provider explicitly ended generation at its output limit. */
export class LlmTruncatedOutputError extends Error {
  constructor(
    readonly rawOutput: string,
    readonly metadata: LlmRunMetadata,
  ) {
    super(
      "Model output reached its token limit (finish reason: length); the incomplete response was not accepted",
    );
    this.name = "LlmTruncatedOutputError";
  }
}

export function isLlmStructuredOutputError(
  error: unknown,
): error is LlmStructuredOutputError {
  return error instanceof LlmStructuredOutputError;
}

export function isAuthorizationFailure(message: string): boolean {
  const normalized = message.toLowerCase();
  return normalized.includes("http 401") || normalized.includes("http 403") ||
    normalized.includes("unauthorized") || normalized.includes("forbidden") ||
    normalized.includes("invalid api key") ||
    normalized.includes("incorrect api key") ||
    normalized.includes("no auth credentials") ||
    normalized.includes("authentication");
}

function inspectAuthStatus(
  error: unknown,
  visited = new Set<unknown>(),
): boolean {
  if (!error || typeof error !== "object") return false;
  if (visited.has(error)) return false;
  visited.add(error);

  if (APICallError.isInstance(error)) {
    if (error.statusCode === 401 || error.statusCode === 403) return true;
  }

  const candidate = error as {
    statusCode?: unknown;
    status?: unknown;
    cause?: unknown;
    lastError?: unknown;
    errors?: unknown;
  };
  if (
    candidate.statusCode === 401 || candidate.statusCode === 403 ||
    candidate.status === 401 || candidate.status === 403
  ) {
    return true;
  }
  if (inspectAuthStatus(candidate.cause, visited)) return true;
  if (inspectAuthStatus(candidate.lastError, visited)) return true;
  if (Array.isArray(candidate.errors)) {
    for (const nested of candidate.errors) {
      if (inspectAuthStatus(nested, visited)) return true;
    }
  }
  return false;
}

export function isAuthorizationError(error: unknown): boolean {
  if (inspectAuthStatus(error)) return true;
  const message = error instanceof Error
    ? error.message
    : typeof error === "string"
    ? error
    : error && typeof error === "object" && "message" in error
    ? String((error as { message?: unknown }).message ?? "")
    : String(error ?? "");
  return isAuthorizationFailure(message);
}

export const ZERO_LLM_USAGE: LlmUsage = {
  inputTokens: 0,
  outputTokens: 0,
  totalTokens: 0,
  requests: 0,
};

export function addLlmUsage(left: LlmUsage, right: LlmUsage): LlmUsage {
  return {
    inputTokens: left.inputTokens + right.inputTokens,
    outputTokens: left.outputTokens + right.outputTokens,
    totalTokens: left.totalTokens + right.totalTokens,
    requests: left.requests + right.requests,
  };
}
