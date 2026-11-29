import { assertEquals } from "@std/assert";
import {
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
    normalizeOllamaEndpoint("http://localhost:11434"),
    "http://localhost:11434/api",
  );
  assertEquals(
    normalizeOllamaEndpoint("http://localhost:11434/api/"),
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
