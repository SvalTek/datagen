import {
  type BindingContext,
  LuaBinder,
  LuaBinding,
  LuaBindings,
} from "LuaBridge";
import { isAuthorizationError } from "../lib/llm/types.ts";
import { isRecord } from "./internal/values.ts";
import { coerceStringList } from "./internal/lists.ts";
import {
  parseJsonValue,
  parseRetryOptions,
  sleep,
  toCompletionSettings,
} from "./internal/llm.ts";
import type { ExecuteLuaStageInput, LuaLlmRequestResult } from "./types.ts";

function isNonRetryableLlmError(error: unknown): boolean {
  if (isAuthorizationError(error)) return true;
  if (error instanceof DOMException && error.name === "AbortError") return true;
  if (
    error instanceof Error &&
    error.message.includes("is unavailable in this runtime context")
  ) {
    return true;
  }
  return false;
}

@LuaBinder({ namespace: "LLM", readonly: true })
export class LlmBindings extends LuaBindings {
  private nextCallOffset = 0;

  constructor(
    ctx: BindingContext,
    private readonly request: ExecuteLuaStageInput["llmRequest"],
    private readonly abortSignal?: AbortSignal,
  ) {
    super(ctx);
  }

  private async requestLlm(
    helperName: string,
    prompt: unknown,
    options?: unknown,
    exampleOffset?: number,
  ): Promise<LuaLlmRequestResult> {
    if (this.abortSignal?.aborted) {
      throw this.abortSignal.reason instanceof Error
        ? this.abortSignal.reason
        : new DOMException("Operation aborted", "AbortError");
    }
    if (!this.request) {
      throw new Error(`${helperName} is unavailable in this runtime context`);
    }
    if (typeof prompt !== "string" || !prompt.trim()) {
      throw new Error(`${helperName} requires a non-empty prompt string`);
    }
    const offset = exampleOffset ?? this.nextCallOffset++;
    return await this.request(prompt, toCompletionSettings(options), {
      exampleOffset: offset,
    });
  }

  private async generateWithOffset(
    prompt: unknown,
    options: unknown,
    exampleOffset: number,
  ): Promise<string> {
    const result = await this.requestLlm(
      "LLM.generate",
      prompt,
      options,
      exampleOffset,
    );
    result.commit();
    return result.output;
  }

  private async generateObjectWithOffset(
    prompt: unknown,
    options: unknown,
    exampleOffset: number,
  ): Promise<Record<string, unknown>> {
    const result = await this.requestLlm(
      "LLM.generateObject",
      prompt,
      options,
      exampleOffset,
    );
    const parsed = parseJsonValue(result.output, "LLM.generateObject");
    if (!isRecord(parsed)) {
      throw new Error(
        "LLM.generateObject requires the model output JSON to be an object",
      );
    }
    result.commit();
    return parsed;
  }

  @LuaBinding({ isAsync: true })
  static generate(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
  ): Promise<string> {
    return this.generateWithOffset(prompt, options, this.nextCallOffset++);
  }

  @LuaBinding({ isAsync: true })
  static generateObject(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
  ): Promise<Record<string, unknown>> {
    return this.generateObjectWithOffset(
      prompt,
      options,
      this.nextCallOffset++,
    );
  }

  @LuaBinding({ isAsync: true })
  static async generateJson(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
  ): Promise<unknown> {
    const result = await this.requestLlm(
      "LLM.generateJson",
      prompt,
      options,
      this.nextCallOffset++,
    );
    const parsed = parseJsonValue(result.output, "LLM.generateJson");
    result.commit();
    return parsed;
  }

  @LuaBinding({ isAsync: true })
  static async generateMany(
    this: LlmBindings,
    prompts: unknown,
    options?: unknown,
  ): Promise<string[]> {
    const promptList = coerceStringList(prompts, "LLM.generateMany");
    const out: string[] = [];
    for (const prompt of promptList) {
      out.push(
        await this.generateWithOffset(prompt, options, this.nextCallOffset++),
      );
    }
    return out;
  }

  @LuaBinding({ isAsync: true })
  static async withRetry(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
    retry?: unknown,
  ): Promise<string> {
    if (typeof prompt !== "string" || !prompt.trim()) {
      throw new Error("LLM.withRetry requires a non-empty prompt string");
    }
    const retryOptions = parseRetryOptions(retry);
    const callOffset = this.nextCallOffset++;
    let lastError: unknown;
    for (let attempt = 1; attempt <= retryOptions.maxAttempts; attempt++) {
      try {
        return await this.generateWithOffset(prompt, options, callOffset);
      } catch (error) {
        lastError = error;
        if (
          isNonRetryableLlmError(error) || attempt >= retryOptions.maxAttempts
        ) {
          break;
        }
        if (retryOptions.backoffMs > 0) {
          await sleep(retryOptions.backoffMs, this.abortSignal);
        }
      }
    }
    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }

  @LuaBinding({ isAsync: true })
  static async generateObjectWithRetry(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
    retry?: unknown,
  ): Promise<Record<string, unknown>> {
    if (typeof prompt !== "string" || !prompt.trim()) {
      throw new Error(
        "LLM.generateObjectWithRetry requires a non-empty prompt string",
      );
    }
    const retryOptions = parseRetryOptions(retry);
    const callOffset = this.nextCallOffset++;
    let lastError: unknown;
    for (let attempt = 1; attempt <= retryOptions.maxAttempts; attempt++) {
      try {
        return await this.generateObjectWithOffset(prompt, options, callOffset);
      } catch (error) {
        lastError = error;
        if (
          isNonRetryableLlmError(error) || attempt >= retryOptions.maxAttempts
        ) {
          break;
        }
        if (retryOptions.backoffMs > 0) {
          await sleep(retryOptions.backoffMs, this.abortSignal);
        }
      }
    }
    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }
}
