import {
  type BindingContext,
  LuaBinder,
  LuaBinding,
  LuaBindings,
} from "LuaBridge";
import { isRecord } from "./internal/values.ts";
import { coerceStringList } from "./internal/lists.ts";
import {
  parseJsonValue,
  parseRetryOptions,
  sleep,
  toCompletionSettings,
} from "./internal/llm.ts";
import type { ExecuteLuaStageInput, LuaLlmRequestResult } from "./types.ts";

@LuaBinder({ namespace: "LLM", readonly: true })
export class LlmBindings extends LuaBindings {
  constructor(
    ctx: BindingContext,
    private readonly request: ExecuteLuaStageInput["llmRequest"],
  ) {
    super(ctx);
  }
  private async requestLlm(
    helperName: string,
    prompt: unknown,
    options?: unknown,
  ): Promise<LuaLlmRequestResult> {
    if (!this.request) {
      throw new Error(`${helperName} is unavailable in this runtime context`);
    }
    if (typeof prompt !== "string" || !prompt.trim()) {
      throw new Error(`${helperName} requires a non-empty prompt string`);
    }
    return await this.request(prompt, toCompletionSettings(options));
  }
  @LuaBinding({ isAsync: true })
  static async generate(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
  ): Promise<string> {
    const result = await this.requestLlm("LLM.generate", prompt, options);
    result.commit();
    return result.output;
  }

  @LuaBinding({ isAsync: true })
  static async generateObject(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
  ): Promise<Record<string, unknown>> {
    const result = await this.requestLlm("LLM.generateObject", prompt, options);
    const parsed = parseJsonValue(result.output, "LLM.generateObject");
    if (
      !isRecord(parsed)
    ) {
      throw new Error(
        "LLM.generateObject requires the model output JSON to be an object",
      );
    }
    result.commit();
    return parsed;
  }

  @LuaBinding({ isAsync: true })
  static async generateJson(
    this: LlmBindings,
    prompt: unknown,
    options?: unknown,
  ): Promise<unknown> {
    const result = await this.requestLlm("LLM.generateJson", prompt, options);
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
      out.push(await LlmBindings.generate.call(this, prompt, options));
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
    let lastError: unknown;
    for (let attempt = 1; attempt <= retryOptions.maxAttempts; attempt++) {
      try {
        return await LlmBindings.generate.call(this, prompt, options);
      } catch (error) {
        lastError = error;
        if (attempt >= retryOptions.maxAttempts) break;
        if (retryOptions.backoffMs > 0) {
          await sleep(retryOptions.backoffMs);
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
    let lastError: unknown;
    for (let attempt = 1; attempt <= retryOptions.maxAttempts; attempt++) {
      try {
        return await LlmBindings.generateObject.call(this, prompt, options);
      } catch (error) {
        lastError = error;
        if (attempt >= retryOptions.maxAttempts) break;
        if (retryOptions.backoffMs > 0) {
          await sleep(retryOptions.backoffMs);
        }
      }
    }
    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }
}
