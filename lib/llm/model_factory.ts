import { createOpenAICompatible } from "@ai-sdk/openai-compatible";
import {
  defaultSettingsMiddleware,
  type JSONValue,
  type LanguageModel,
  wrapLanguageModel,
} from "ai";
import { createOllama } from "ollama-ai-provider-v2";
import type { ModelSettings } from "@vibesjs/sdk";
import type { CompletionSettings, LlmModelConfig } from "./types.ts";

function normalizeRoot(endpoint: string): string {
  return endpoint.trim().replace(/\/+$/, "");
}

export function normalizeOpenAiEndpoint(endpoint: string): string {
  const trimmed = normalizeRoot(endpoint);
  try {
    const url = new URL(trimmed);
    let pathname = url.pathname.replace(/\/+$/, "");
    pathname = pathname.replace(/\/chat\/completions$/i, "");
    if (!pathname) {
      pathname = "/v1";
    } else if (
      !/\/v\d+(?:[a-z0-9_-]*)(?:\/openai)?$/i.test(pathname) &&
      !/\/openai$/i.test(pathname)
    ) {
      pathname = `${pathname}/v1`;
    }
    url.pathname = pathname;
    return url.toString().replace(/\/+$/, "");
  } catch {
    const stripped = trimmed.replace(/\/chat\/completions$/i, "");
    return /\/v\d+(?:[a-z0-9_-]*)(?:\/openai)?$/i.test(stripped) ||
        /\/openai$/i.test(stripped)
      ? stripped
      : `${stripped}/v1`;
  }
}

export function normalizeOllamaEndpoint(endpoint: string): string {
  const trimmed = normalizeRoot(endpoint);
  try {
    const url = new URL(trimmed);
    let pathname = url.pathname.replace(/\/+$/, "");
    pathname = pathname.replace(/\/chat$/i, "");
    if (!/\/api$/i.test(pathname)) {
      pathname = `${pathname}/api`;
    }
    url.pathname = pathname;
    return url.toString().replace(/\/+$/, "");
  } catch {
    const stripped = trimmed.replace(/\/chat$/i, "");
    return /\/api$/i.test(stripped) ? stripped : `${stripped}/api`;
  }
}

type ProviderOptionMap = Record<
  string,
  Record<string, JSONValue | undefined>
>;

function buildOpenAiProviderOptions(
  settings: CompletionSettings,
): ProviderOptionMap {
  const mode = settings.reasoning_mode ?? "off";
  const requested = settings.think ?? false;
  const options: Record<string, JSONValue | undefined> = {
    ...(settings.num_ctx !== undefined ? { num_ctx: settings.num_ctx } : {}),
    ...(settings.top_k !== undefined ? { top_k: settings.top_k } : {}),
    ...(settings.min_p !== undefined ? { min_p: settings.min_p } : {}),
  };

  if (mode === "think") {
    options.think = requested;
  } else if (mode === "openai") {
    options.reasoning = { enabled: requested };
  }

  if (mode !== "off" && requested && settings.reasoning_effort) {
    options.reasoningEffort = settings.reasoning_effort;
  }

  return Object.keys(options).length > 0 ? { openaiCompatible: options } : {};
}

function buildOllamaProviderOptions(
  settings: CompletionSettings,
): ProviderOptionMap {
  const options: Record<string, JSONValue | undefined> = {};
  if (settings.max_tokens !== undefined) {
    options.num_predict = settings.max_tokens;
  }
  if (settings.temperature !== undefined) {
    options.temperature = settings.temperature;
  }
  if (settings.top_p !== undefined) options.top_p = settings.top_p;
  if (settings.num_ctx !== undefined) options.num_ctx = settings.num_ctx;
  if (settings.top_k !== undefined) options.top_k = settings.top_k;
  if (settings.min_p !== undefined) options.min_p = settings.min_p;
  if (settings.seed !== undefined) options.seed = settings.seed;
  if (settings.stop !== undefined) options.stop = settings.stop;

  return {
    ollama: {
      think: (settings.reasoning_mode ?? "off") !== "off" &&
        (settings.think ?? false),
      ...(Object.keys(options).length > 0 ? { options } : {}),
    },
  };
}

export function toVibesModelSettings(
  settings: CompletionSettings = {},
): ModelSettings {
  return {
    ...(settings.max_tokens !== undefined
      ? { maxTokens: settings.max_tokens }
      : {}),
    ...(settings.temperature !== undefined
      ? { temperature: settings.temperature }
      : {}),
    ...(settings.top_p !== undefined ? { topP: settings.top_p } : {}),
    ...(settings.top_k !== undefined ? { topK: settings.top_k } : {}),
    ...(settings.stop !== undefined ? { stopSequences: settings.stop } : {}),
    ...(settings.presencePenalty !== undefined
      ? { presencePenalty: settings.presencePenalty }
      : {}),
    ...(settings.frequencyPenalty !== undefined
      ? { frequencyPenalty: settings.frequencyPenalty }
      : {}),
    ...(settings.seed !== undefined ? { seed: settings.seed } : {}),
  };
}

export function createLanguageModel(
  config: LlmModelConfig,
  settings: CompletionSettings = {},
): LanguageModel {
  const headers: Record<string, string> = {};
  if (config.provider === "ollama" && config.apiKey?.trim()) {
    headers["Authorization"] = `Bearer ${config.apiKey.trim()}`;
  }
  if (config.httpReferer) headers["HTTP-Referer"] = config.httpReferer;
  if (config.xTitle) headers["X-Title"] = config.xTitle;

  const baseModel = config.provider === "ollama"
    ? createOllama({
      baseURL: normalizeOllamaEndpoint(config.endpoint),
      ...(Object.keys(headers).length > 0 ? { headers } : {}),
    })(config.model)
    : createOpenAICompatible({
      name: "openaiCompatible",
      baseURL: normalizeOpenAiEndpoint(config.endpoint),
      apiKey: config.apiKey ?? "",
      supportsStructuredOutputs: true,
      includeUsage: true,
      ...(Object.keys(headers).length > 0 ? { headers } : {}),
    })(config.model);

  const providerOptions = config.provider === "ollama"
    ? buildOllamaProviderOptions(settings)
    : buildOpenAiProviderOptions(settings);

  if (Object.keys(providerOptions).length === 0) {
    return baseModel;
  }

  return wrapLanguageModel({
    model: baseModel,
    middleware: defaultSettingsMiddleware({
      settings: { providerOptions },
    }),
  });
}
