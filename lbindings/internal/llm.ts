import { isRecord, toErrorMessage } from "./values.ts";
import { parseModelJson } from "../../lib/ModelJson.ts";
import type { CompletionSettings } from "../../lib/llm/types.ts";

export function toCompletionSettings(
  options: unknown,
): CompletionSettings | undefined {
  if (!isRecord(options)) return undefined;
  const settings: CompletionSettings = {};
  if (typeof options.max_tokens === "number") {
    settings.max_tokens = options.max_tokens;
  }
  if (typeof options.temperature === "number") {
    settings.temperature = options.temperature;
  }
  if (typeof options.num_ctx === "number") settings.num_ctx = options.num_ctx;
  if (typeof options.top_p === "number") settings.top_p = options.top_p;
  if (typeof options.top_k === "number") settings.top_k = options.top_k;
  if (typeof options.min_p === "number") settings.min_p = options.min_p;
  if (typeof options.think === "boolean") settings.think = options.think;
  if (
    options.reasoning_mode === "off" ||
    options.reasoning_mode === "think" ||
    options.reasoning_mode === "openai"
  ) {
    settings.reasoning_mode = options.reasoning_mode;
  }
  if (typeof options.reasoning_effort === "string") {
    settings.reasoning_effort = options.reasoning_effort;
  }
  return Object.keys(settings).length > 0 ? settings : undefined;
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

export function sleep(ms: number, abortSignal?: AbortSignal): Promise<void> {
  if (abortSignal?.aborted) {
    return Promise.reject(
      abortSignal.reason instanceof Error
        ? abortSignal.reason
        : new DOMException("Operation aborted", "AbortError"),
    );
  }
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      abortSignal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(
        abortSignal?.reason instanceof Error
          ? abortSignal.reason
          : new DOMException("Operation aborted", "AbortError"),
      );
    };
    abortSignal?.addEventListener("abort", onAbort, { once: true });
  });
}
