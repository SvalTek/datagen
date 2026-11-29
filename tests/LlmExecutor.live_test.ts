import { assertStringIncludes } from "@std/assert";
import { VibesLlmExecutor } from "../lib/llm/executor.ts";

const RUN_LIVE_TESTS = Deno.env.get("DATAGEN_RUN_LIVE_TESTS") === "1";

Deno.test({
  name: "live: Vibes text agent completes through Ollama",
  ignore: !RUN_LIVE_TESTS,
  permissions: { net: true, env: ["OLLAMA_MODEL"] },
  async fn() {
    const result = await new VibesLlmExecutor().runText({
      agent: "text-generation",
      model: {
        provider: "ollama",
        endpoint: "http://localhost:11434",
        model: Deno.env.get("OLLAMA_MODEL") ?? "llama3.2:latest",
      },
      systemPrompt: "Follow all supplied system-role guidance.",
      messageHistory: [{
        role: "system",
        content: "This system-role message is intentional.",
      }],
      prompt: "Return exactly the word OK in uppercase.",
      settings: { max_tokens: 16, temperature: 0 },
    });
    assertStringIncludes(result.output.toUpperCase(), "OK");
  },
});
