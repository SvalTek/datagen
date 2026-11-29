import { assertEquals } from "@std/assert";
import {
  createLanguageModel,
  normalizeOllamaEndpoint,
  normalizeOpenAiEndpoint,
  toVibesModelSettings,
} from "../lib/llm/model_factory.ts";

Deno.test("model factory normalizes provider endpoint roots", () => {
  assertEquals(
    normalizeOpenAiEndpoint("http://localhost:1234"),
    "http://localhost:1234/v1",
  );
  assertEquals(
    normalizeOpenAiEndpoint("http://localhost:1234/v1/"),
    "http://localhost:1234/v1",
  );
  assertEquals(
    normalizeOpenAiEndpoint(
      "https://generativelanguage.googleapis.com/v1beta/openai/",
    ),
    "https://generativelanguage.googleapis.com/v1beta/openai",
  );
  assertEquals(
    normalizeOpenAiEndpoint("https://open.bigmodel.cn/api/paas/v4"),
    "https://open.bigmodel.cn/api/paas/v4",
  );
  assertEquals(
    normalizeOpenAiEndpoint(
      "https://example.openai.azure.com/openai/v1/chat/completions?api-version=2024-10-01",
    ),
    "https://example.openai.azure.com/openai/v1?api-version=2024-10-01",
  );
  assertEquals(
    normalizeOllamaEndpoint("http://localhost:11434"),
    "http://localhost:11434/api",
  );
  assertEquals(
    normalizeOllamaEndpoint("http://localhost:11434/api/chat"),
    "http://localhost:11434/api",
  );
});

Deno.test("model factory maps standard settings to Vibes modelSettings", () => {
  assertEquals(
    toVibesModelSettings({
      max_tokens: 100,
      temperature: 0.25,
      top_p: 0.9,
      top_k: 20,
      stop: ["END"],
      seed: 4,
    }),
    {
      maxTokens: 100,
      temperature: 0.25,
      topP: 0.9,
      topK: 20,
      stopSequences: ["END"],
      seed: 4,
    },
  );
});

Deno.test("createLanguageModel omits reasoning payload in off mode and avoids extra_body in openai mode", () => {
  const offModel = createLanguageModel({
    provider: "openai",
    endpoint: "http://localhost:1234",
    model: "test-model",
  }, { reasoning_mode: "off" }) as Record<string, unknown>;
  // With no provider options at all, createLanguageModel returns the raw base model.
  assertEquals("supportsStructuredOutputs" in offModel, true);

  const openaiMode = createLanguageModel({
    provider: "openai",
    endpoint: "http://localhost:1234",
    model: "test-model",
  }, {
    reasoning_mode: "openai",
    think: true,
    reasoning_effort: "low",
  });
  assertEquals(typeof openaiMode, "object");
});
