import { isRecord, toErrorMessage } from "./values.ts";
import { parseModelJson } from "../../lib/ModelJson.ts";
import type { CompletionSettings } from "../../lib/llm/types.ts";

export function toCompletionSettings(
  options: unknown,
): CompletionSettings | undefined {
  if (!isRecord(options)) return undefined;
  return {
    max_tokens: typeof options.max_tokens === "number"
      ? options.max_tokens
      : undefined,
    temperature: typeof options.temperature === "number"
      ? options.temperature
      : undefined,
    num_ctx: typeof options.num_ctx === "number" ? options.num_ctx : undefined,
    top_p: typeof options.top_p === "number" ? options.top_p : undefined,
    top_k: typeof options.top_k === "number" ? options.top_k : undefined,
    min_p: typeof options.min_p === "number" ? options.min_p : undefined,
    think: typeof options.think === "boolean" ? options.think : undefined,
    reasoning_mode: options.reasoning_mode === "off" ||
        options.reasoning_mode === "think" ||
        options.reasoning_mode === "openai"
      ? options.reasoning_mode
      : undefined,
    reasoning_effort: typeof options.reasoning_effort === "string"
      ? options.reasoning_effort
      : undefined,
  };
}

export function parseJsonValue(raw: string, helperName: string): unknown {
  try {
    return parseModelJson(raw);
  } catch (error) {
    throw new Error(
      `${helperName} model output is not valid JSON: ${toErrorMessage(error)}`,
    );
  }
}

export function parseRetryOptions(options: unknown): {
  maxAttempts: number;
  backoffMs: number;
} {
  if (!isRecord(options)) {
    return { maxAttempts: 2, backoffMs: 0 };
  }

  const maxAttempts = typeof options.maxAttempts === "number" &&
      Number.isInteger(options.maxAttempts) && options.maxAttempts >= 1
    ? options.maxAttempts
    : 2;
  const backoffMs = typeof options.backoffMs === "number" &&
      Number.isFinite(options.backoffMs) && options.backoffMs >= 0
    ? options.backoffMs
    : 0;
  return { maxAttempts, backoffMs };
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
