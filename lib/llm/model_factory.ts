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
  const root = normalizeRoot(endpoint);
  return /\/v1$/i.test(root) ? root : `${root}/v1`;
}

export function normalizeOllamaEndpoint(endpoint: string): string {
  const root = normalizeRoot(endpoint);
  return /\/api$/i.test(root) ? root : `${root}/api`;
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

  if (mode === "off") {
    options.think = false;
    options.encapsulate_thinking = false;
    options.reasoning_format = "none";
    options.reasoningEffort = "none";
  } else if (mode === "think") {
    options.think = requested;
  } else {
    options.extra_body = { reasoning: { enabled: requested } };
  }

  if (mode !== "off" && requested && settings.reasoning_effort) {
    options.reasoningEffort = settings.reasoning_effort;
  }

  return { openaiCompatible: options };
}

function buildOllamaProviderOptions(
  settings: CompletionSettings,
): ProviderOptionMap {
  const options: Record<string, JSONValue | undefined> = {};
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
      ...(Object.keys(headers).length > 0 ? { headers } : {}),
    })(config.model);

  const providerOptions = config.provider === "ollama"
    ? buildOllamaProviderOptions(settings)
    : buildOpenAiProviderOptions(settings);

  return wrapLanguageModel({
    model: baseModel,
    middleware: defaultSettingsMiddleware({
      settings: { providerOptions },
    }),
  });
}
